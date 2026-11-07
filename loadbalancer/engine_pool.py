"""
Professional circuit-breaker load balancer for the Shopify Go engine pool.

Design notes (informed by reading the Go engine source + node_client.py)
──────────────────────────────────────────────────────────────────────────
Go engine behaviour
  • maxWorkers = 600 per dyno.  Non-blocking acquire: full → 503 immediately.
  • /health returns {"workers_busy": N, "workers_cap": 600, "sites": S}.
  • Internal card deadline = 50 s; response always arrives before the caller's
    timeout.  503 / "No sites loaded" are routing signals, not failures.

Load-balancer design
  • /health is polled every 3 s per endpoint (staggered start).  Fresh health
    data (<30 s old) is used for scoring; local inflight is the fallback.
  • Selection is power-of-2-choices: sample two healthy endpoints at random,
    serve from the lower-loaded one. Sampling breaks the thundering herd that
    pure min-score picking creates when every worker scores the pool at once.
  • Scoring (lower = better):
        server_util   = workers_busy / workers_cap   (or inflight/limit stale)
        latency_pen   = ewma_ms / LATENCY_BASELINE_MS
        failure_pen   = consecutive_failures * FAILURE_SCORE_PENALTY
        throttle_pen  = rate-limit throttle (0..1, decays on success)
        queue_pen     = queued / limit
        score         = server_util + latency_pen + failure_pen
                      + throttle_pen + queue_pen + jitter
  • Endpoints with fresh health and `sites == 0` are skipped while any
    endpoint with sites remains — a dyno with no sites can only 503.
  • Circuit states: CLOSED → OPEN (cooldown) → HALF_OPEN (probe) → CLOSED.
    503 = at-capacity signal: skip this endpoint for THIS card, zero cooldown.
  • 429 shrinks the endpoint's effective share (throttle) instead of counting
    as a hard failure: the host is alive, it is just telling us to slow down.
  • Cooldown is exponential with ±20 % jitter; cap = 10× base cooldown.
  • inflight is reserved only AFTER the semaphore is acquired, so queued
    waiters do not inflate load scores. Callers must release only when
    acquire() succeeded — release() is a no-op-safe decrement (clamped at 0)
    but releasing after a failed acquire would steal another caller's slot.
  • Only one semaphore per endpoint — no global sem (avoids deadlock).
"""

from __future__ import annotations

import asyncio
import enum
import logging
import random
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import aiohttp

logger = logging.getLogger(__name__)

# ── Tunables ──────────────────────────────────────────────────────────────────
LATENCY_BASELINE_MS:  float = 800.0   # latency above this penalises score
LATENCY_EWMA_ALPHA:   float = 0.15    # slow, stable EWMA (α for new samples)
FAILURE_SCORE_PENALTY: float = 0.08   # score bump per consecutive failure
HEALTH_POLL_INTERVAL: float = 3.0     # seconds between /health polls
HEALTH_STALE_AFTER:   float = 30.0    # seconds before health data is too old
HEALTH_PROBE_TIMEOUT: float = 8.0     # /health request timeout (seconds)
POWER_OF_N:           int   = 2       # candidates sampled per pick
SCORE_JITTER:         float = 0.02    # spread simultaneous picks


class CircuitState(enum.Enum):
    CLOSED    = "closed"
    OPEN      = "open"
    HALF_OPEN = "half_open"


class EngineEndpoint:
    """Runtime state + semaphore for one upstream Go engine host."""

    __slots__ = (
        "url", "name", "index", "limit",
        # local concurrency tracking (inflight = holding semaphore + HTTP)
        "inflight", "queued",
        # server-side capacity from /health (authoritative when fresh)
        "workers_busy", "workers_cap", "health_ts", "sites",
        # lifetime counters
        "requests", "errors", "successes", "http503s", "rate_limited",
        # circuit breaker
        "consecutive_failures", "state",
        "cooldown_until", "cooldown_backoff",
        "_probe_lock", "_sem",
        # rate-limit throttle: 0 = full speed, 1 = fully sidestepped
        "_rl_until", "_throttle",
        # observability
        "last_error", "last_success_ts", "last_failure_ts",
        "last_latency_ms", "latency_ewma_ms", "queue_wait_ewma_ms",
    )

    def __init__(self, url: str, limit: int, index: int) -> None:
        self.url   = url.rstrip("/") + "/"
        self.name  = url.split("//")[-1].split(".")[0]   # short label for logs
        self.index = index
        self.limit = max(1, int(limit))

        self.inflight = 0
        self.queued = 0

        # Server-side health (populated by the health loop)
        self.workers_busy = 0
        self.workers_cap  = self.limit   # start pessimistic, overwritten by /health
        self.health_ts    = 0.0          # monotonic timestamp of last /health response
        self.sites        = 0

        self.requests            = 0
        self.errors              = 0
        self.successes           = 0
        self.http503s            = 0
        self.rate_limited        = 0
        self.consecutive_failures = 0

        self.state            = CircuitState.CLOSED
        self.cooldown_until   = 0.0
        self.cooldown_backoff = 1.0
        self._probe_lock      = False
        self._sem: asyncio.Semaphore | None = None

        self._rl_until = 0.0
        self._throttle = 0.0

        self.last_error      = ""
        self.last_success_ts = 0.0
        self.last_failure_ts = 0.0
        self.last_latency_ms = 0
        self.latency_ewma_ms = 0.0
        self.queue_wait_ewma_ms = 0.0

    # ── semaphore ─────────────────────────────────────────────────────────────
    @property
    def sem(self) -> asyncio.Semaphore:
        if self._sem is None:
            self._sem = asyncio.Semaphore(self.limit)
        return self._sem

    # ── scoring ───────────────────────────────────────────────────────────────
    @property
    def server_load(self) -> float:
        """
        Utilisation 0–1 using the freshest available data.
        Uses real server-side counter from /health if < HEALTH_STALE_AFTER seconds old,
        otherwise falls back to local inflight tracking.
        """
        now = time.monotonic()
        cap = max(self.workers_cap, 1)
        if now - self.health_ts < HEALTH_STALE_AFTER:
            return min(self.workers_busy / cap, 1.0)
        return min((self.inflight + self.queued) / max(self.limit, 1), 1.0)

    @property
    def score(self) -> float:
        base  = self.server_load
        base += self.latency_ewma_ms / LATENCY_BASELINE_MS if self.latency_ewma_ms > 0 else 0.0
        base += min(self.consecutive_failures * FAILURE_SCORE_PENALTY, 0.5)
        base += self._throttle * 1.0
        base += min(self.queued / max(self.limit, 1), 1.0) * 0.3
        base += random.uniform(0.0, SCORE_JITTER)
        return base

    @property
    def load(self) -> float:
        return self.inflight / max(self.limit, 1)

    def cooldown_remaining(self, now: float | None = None) -> float:
        t = time.monotonic() if now is None else now
        return max(0.0, self.cooldown_until - t)

    def rate_limited_remaining(self, now: float | None = None) -> float:
        t = time.monotonic() if now is None else now
        return max(0.0, self._rl_until - t)

    def health_fresh(self, now: float | None = None) -> bool:
        t = time.monotonic() if now is None else now
        return (t - self.health_ts) < HEALTH_STALE_AFTER and self.health_ts > 0

    # ── slot management ───────────────────────────────────────────────────────
    def reserve(self) -> None:
        """Claim an inflight slot. Only acquire() calls this, after sem success."""
        self.inflight += 1
        self.requests += 1

    def release(self) -> None:
        self.inflight = max(0, self.inflight - 1)

    # ── result accounting ─────────────────────────────────────────────────────
    def record_success(self, latency_ms: int | None = None) -> None:
        now = time.monotonic()
        self.consecutive_failures = 0
        self.cooldown_backoff     = 1.0
        self.state                = CircuitState.CLOSED
        self.cooldown_until       = 0.0
        self._probe_lock          = False
        # 429 backoff heals on success too — a host that just served work is
        # not the one we should keep dodging.
        self._throttle            = max(0.0, self._throttle - 0.5)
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
        """Returns True when the endpoint was parked (circuit opened)."""
        now = time.monotonic()
        self.consecutive_failures += 1
        self.errors               += 1
        self.last_error            = str(reason)[:200]
        self.last_failure_ts       = now
        self._probe_lock           = False

        if self.consecutive_failures < threshold:
            return False

        jitter   = random.uniform(0.80, 1.20)
        duration = min(base_cooldown * self.cooldown_backoff * jitter,
                       base_cooldown * 10)
        self.cooldown_until   = now + duration
        self.cooldown_backoff = min(self.cooldown_backoff * 2, 10.0)
        self.state            = CircuitState.OPEN
        logger.warning(
            "Engine %s → OPEN for %.0fs (backoff=×%.1f, failures=%d): %s",
            self.name, duration, self.cooldown_backoff,
            self.consecutive_failures, reason,
        )
        return True

    def record_rate_limited(self, retry_after: float | None = None,
                            reason: str = "429") -> None:
        """429: host is alive but asking us to slow down.

        Not a circuit-breaker failure — instead raise the throttle so the
        next picks route elsewhere until the host recovers.
        """
        now = time.monotonic()
        wait = max(1.0, float(retry_after or 0.0))
        self.rate_limited += 1
        self._throttle = min(1.0, self._throttle + 0.5)
        self._rl_until = max(self._rl_until, now + wait)
        self.last_error = f"rate limited ({reason})"[:200]
        self.last_failure_ts = now

    def record_capacity(self) -> None:
        """503 at-capacity: routing signal only, no failure accounting."""
        self.http503s += 1

    def update_health(self, workers_busy: int, workers_cap: int,
                      sites: int) -> None:
        """Called by the health-poll loop with fresh /health data."""
        self.workers_busy = max(0, workers_busy)
        self.workers_cap  = max(1, workers_cap)
        self.sites        = sites
        self.health_ts    = time.monotonic()
        # Resize the semaphore limit to match the server's real cap.
        # We do this conservatively: only grow if current cap is lower.
        if workers_cap > self.limit:
            self.limit = workers_cap
            # Can't resize existing asyncio.Semaphore — recreate only if
            # nothing is holding it (inflight == 0) to avoid breaking waiters.
            if self.inflight == 0 and self._sem is not None:
                self._sem = asyncio.Semaphore(self.limit)


class ShopifyEnginePool:
    """
    16-engine circuit-breaker load balancer with live /health polling.

    Call flow
    ─────────
        endpoint = pool.pick(exclude=...)
        try:
            await pool.acquire(endpoint, queue_timeout=...)
            # acquire() reserves the inflight slot on success
            # ... make HTTP request ...
            pool.note_success(endpoint, latency_ms=ms)
        except CapacityError:
            # 503 from Go engine: skip this endpoint, try another — NOT a failure
            pass
        except ...:
            pool.note_failure(endpoint, "reason")
        finally:
            if acquired_ok:
                pool.release_sem(endpoint)
                pool.release(endpoint)   # only after a successful acquire
    """

    # Sentinel returned instead of raising when a 503 is detected inside
    # _shopify_remote_check so the caller can re-route without penalising.
    AT_CAPACITY = object()

    def __init__(
        self,
        urls: list[str],
        *,
        per_endpoint_limit: int = 600,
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
        self.cooldown          = max(1.0, float(cooldown))

        self.endpoints: list[EngineEndpoint] = [
            EngineEndpoint(url, self.per_endpoint_limit, idx)
            for idx, url in enumerate(unique)
        ]
        self._cursor = 0
        self._health_task: asyncio.Task | None = None

    # ── selection ─────────────────────────────────────────────────────────────

    @property
    def urls(self) -> list[str]:
        return [ep.url for ep in self.endpoints]

    def _healthy(self, pool: list[EngineEndpoint], now: float) -> list[EngineEndpoint]:
        live = [
            ep for ep in pool
            if ep.state == CircuitState.CLOSED and now >= ep.cooldown_until
        ]
        if not live:
            return live
        # A dyno that reports no sites can only 503. Skip it while any
        # endpoint with sites (or unknown freshness) remains.
        with_sites = [
            ep for ep in live
            if not (ep.health_fresh(now) and ep.sites == 0)
        ]
        if with_sites:
            live = with_sites
        # Freshly 429'd hosts: dodge while the window is open.
        not_rl = [ep for ep in live if now >= ep._rl_until]
        if not_rl:
            live = not_rl
        return live

    def pick(self, exclude: set[str] | None = None) -> EngineEndpoint:
        """
        Select the best endpoint WITHOUT reserving a slot.

        `exclude` lets the caller blacklist endpoints that returned 503
        for this specific card so the same overloaded engine isn't retried.

        Slot reservation happens in acquire() on success, so callers must
        release() ONLY after acquire() succeeded.
        """
        now   = time.monotonic()
        count = len(self.endpoints)
        start = self._cursor % count

        # OPEN → HALF_OPEN transition when cooldown expires
        for ep in self.endpoints:
            if (ep.state == CircuitState.OPEN
                    and now >= ep.cooldown_until
                    and not ep._probe_lock):
                ep.state       = CircuitState.HALF_OPEN
                ep._probe_lock = True
                logger.debug("Engine %s → HALF_OPEN (probing)", ep.name)

        pool = [
            ep for ep in self.endpoints
            if not (exclude and ep.url in exclude)
        ] or list(self.endpoints)

        live = self._healthy(pool, now)

        if live:
            if len(live) > POWER_OF_N:
                # Power-of-2-choices: two random candidates, lower score wins.
                # Spreads load without every worker stampeding the same host.
                cands = random.sample(live, POWER_OF_N)
            else:
                cands = live
            endpoint = min(
                cands,
                key=lambda ep: (
                    ep.score,
                    (ep.index - start) % count,
                ),
            )
        else:
            half = [ep for ep in pool if ep.state == CircuitState.HALF_OPEN]
            if half:
                endpoint = min(half, key=lambda ep: ep.cooldown_until)
            else:
                endpoint = min(
                    pool,
                    key=lambda ep: (ep.cooldown_until, ep.index),
                )

        self._cursor = (endpoint.index + 1) % count
        return endpoint

    async def acquire(
        self, endpoint: EngineEndpoint, *, queue_timeout: float
    ) -> None:
        """
        Wait for an endpoint semaphore slot, then reserve inflight.

        This is the ONLY back-pressure gate. Reserve happens here (not in
        pick) so queued waiters are not counted as live load.
        On timeout nothing is reserved: the caller must NOT release.
        """
        endpoint.queued += 1
        t0 = time.perf_counter()
        try:
            await asyncio.wait_for(endpoint.sem.acquire(), timeout=queue_timeout)
        except BaseException:
            endpoint.queued = max(0, endpoint.queued - 1)
            raise
        endpoint.queued = max(0, endpoint.queued - 1)
        wait_ms = max(0, int((time.perf_counter() - t0) * 1000))
        if endpoint.queue_wait_ewma_ms <= 0:
            endpoint.queue_wait_ewma_ms = float(wait_ms)
        else:
            endpoint.queue_wait_ewma_ms = (
                endpoint.queue_wait_ewma_ms * 0.8 + wait_ms * 0.2
            )
        endpoint.reserve()

    def release_sem(self, endpoint: EngineEndpoint) -> None:
        try:
            endpoint.sem.release()
        except Exception:
            pass

    def release(self, endpoint: EngineEndpoint) -> None:
        endpoint.release()

    def note_success(
        self, endpoint: EngineEndpoint, latency_ms: int | None = None
    ) -> None:
        endpoint.record_success(latency_ms)

    def note_failure(self, endpoint: EngineEndpoint, reason: str) -> bool:
        return endpoint.record_failure(
            reason, self.cooldown, self.failure_threshold
        )

    def note_rate_limited(
        self, endpoint: EngineEndpoint, retry_after: float | None = None,
        reason: str = "429",
    ) -> None:
        endpoint.record_rate_limited(retry_after, reason)

    def note_capacity(self, endpoint: EngineEndpoint) -> None:
        endpoint.record_capacity()

    def is_503(self, body: str, http_status: int) -> bool:
        """
        True when the Go engine returned 503 (at capacity / no sites loaded).
        503 is a routing signal — caller should re-pick, NOT call note_failure().
        """
        if http_status == 503:
            return True
        # Some engines return 200 with an error body; empty sites is also a
        # routing signal, not a failure. Body sniff is conservative.
        return "no sites loaded" in (body or "").lower()

    # ── health polling ────────────────────────────────────────────────────────

    def start_health_polling(self, session_factory) -> None:
        """
        Kick off the background /health poll loop.

        `session_factory` is a zero-arg async callable that returns the shared
        aiohttp.ClientSession (same as _get_engine_session() in main.py).
        Call this once the event loop is running, e.g. in on_startup.
        """
        if self._health_task is None or self._health_task.done():
            self._health_task = asyncio.ensure_future(
                self._health_loop(session_factory)
            )

    async def _health_loop(self, session_factory) -> None:
        """
        Poll every endpoint's /health every HEALTH_POLL_INTERVAL seconds.

        Stagger the initial probes to avoid a burst of 16 simultaneous
        requests at startup.  Health data updates endpoint.workers_busy /
        workers_cap so pick() can use real server-side load.
        """
        # Stagger: spread 16 endpoints over HEALTH_POLL_INTERVAL seconds
        stagger = HEALTH_POLL_INTERVAL / max(len(self.endpoints), 1)
        for i, ep in enumerate(self.endpoints):
            await asyncio.sleep(stagger * i)
            asyncio.ensure_future(self._poll_endpoint(ep, session_factory))

        while True:
            await asyncio.sleep(HEALTH_POLL_INTERVAL)
            for ep in self.endpoints:
                if ep.state == CircuitState.CLOSED:
                    asyncio.ensure_future(self._poll_endpoint(ep, session_factory))

    async def _poll_endpoint(self, ep: EngineEndpoint, session_factory) -> None:
        url = ep.url + "health"
        try:
            session = session_factory()
            timeout = __import__("aiohttp").ClientTimeout(total=HEALTH_PROBE_TIMEOUT)
            async with session.get(url, timeout=timeout) as resp:
                if resp.status < 500:
                    try:
                        data = await resp.json(content_type=None)
                        ep.update_health(
                            workers_busy=int(data.get("workers_busy", 0)),
                            workers_cap =int(data.get("workers_cap",  ep.limit)),
                            sites       =int(data.get("sites", 0)),
                        )
                        logger.debug(
                            "Health %s: busy=%d cap=%d sites=%d",
                            ep.name, ep.workers_busy, ep.workers_cap, ep.sites,
                        )
                    except Exception:
                        pass
        except Exception:
            pass   # health poll failures are silent — card routing still works

    # ── cooldown-expired probe for HALF_OPEN endpoints ────────────────────────

    async def probe_half_open(self, ep: EngineEndpoint,
                               session_factory) -> bool:
        """Explicit probe used by the health loop for HALF_OPEN endpoints."""
        url = ep.url + "health"
        try:
            session = session_factory()
            timeout = __import__("aiohttp").ClientTimeout(total=HEALTH_PROBE_TIMEOUT)
            async with session.get(url, timeout=timeout) as resp:
                if resp.status < 500:
                    try:
                        data = await resp.json(content_type=None)
                        ep.update_health(
                            workers_busy=int(data.get("workers_busy", 0)),
                            workers_cap =int(data.get("workers_cap",  ep.limit)),
                            sites       =int(data.get("sites", 0)),
                        )
                    except Exception:
                        pass
                    ep.record_success()
                    logger.info("Engine %s ✓ recovered (HALF_OPEN probe OK)", ep.name)
                    return True
        except Exception:
            pass
        ep._probe_lock = False
        ep.record_failure("probe failed", self.cooldown, 1)
        logger.warning("Engine %s ✗ probe failed — re-cooling", ep.name)
        return False

    # ── observability ─────────────────────────────────────────────────────────

    def snapshot(self) -> list[dict]:
        now = time.monotonic()
        rows = []
        for ep in self.endpoints:
            rows.append({
                "name":         ep.name,
                "url":          ep.url,
                "state":        ep.state.value,
                "limit":        ep.limit,
                "inflight":     ep.inflight,
                "queued":       ep.queued,
                "workers_busy": ep.workers_busy,
                "workers_cap":  ep.workers_cap,
                "health_age_s": round(now - ep.health_ts, 1) if ep.health_ts else None,
                "sites":        ep.sites,
                "load":         round(ep.load, 3),
                "server_load":  round(ep.server_load, 3),
                "score":        round(ep.score, 3),
                "requests":     ep.requests,
                "errors":       ep.errors,
                "successes":    ep.successes,
                "http503s":     ep.http503s,
                "rate_limited": ep.rate_limited,
                "throttle":     round(ep._throttle, 3),
                "rl_s":         round(ep.rate_limited_remaining(now), 1),
                "failures":     ep.consecutive_failures,
                "cooldown_s":   round(ep.cooldown_remaining(now), 1),
                "latency_ms":   round(ep.latency_ewma_ms, 1),
                "queue_ms":     round(ep.queue_wait_ewma_ms, 1),
                "last_error":   ep.last_error,
            })
        return rows

    def summary(self) -> dict:
        now             = time.monotonic()
        total_inflight  = sum(ep.inflight for ep in self.endpoints)
        total_queued    = sum(ep.queued for ep in self.endpoints)
        total_cap       = sum(ep.workers_cap for ep in self.endpoints)
        server_busy     = sum(ep.workers_busy for ep in self.endpoints)
        loads = [ep.server_load for ep in self.endpoints]
        mean_load = sum(loads) / max(len(loads), 1)
        variance = sum((x - mean_load) ** 2 for x in loads) / max(len(loads), 1)
        return {
            "endpoints":          len(self.endpoints),
            "per_endpoint_limit": self.per_endpoint_limit,
            "total_limit":        self.total_limit,
            "inflight_local":     total_inflight,
            "queued":             total_queued,
            "inflight_server":    server_busy,
            "total_capacity":     total_cap,
            "utilisation":        round(server_busy / max(total_cap, 1), 3),
            "load_stddev":        round(variance ** 0.5, 3),
            "requests":           sum(ep.requests  for ep in self.endpoints),
            "errors":             sum(ep.errors    for ep in self.endpoints),
            "http503s":           sum(ep.http503s  for ep in self.endpoints),
            "rate_limited":       sum(ep.rate_limited for ep in self.endpoints),
            "cooling":            sum(
                1 for ep in self.endpoints if now < ep.cooldown_until),
            "open":               sum(
                1 for ep in self.endpoints
                if ep.state != CircuitState.CLOSED),
            "health_fresh":       sum(
                1 for ep in self.endpoints
                if ep.health_ts and now - ep.health_ts < HEALTH_STALE_AFTER),
        }
